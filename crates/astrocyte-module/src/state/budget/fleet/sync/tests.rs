use super::*;
use crate::ops::{dispatch_with_clock, OP_LIMITS_STATUS, OP_VERDICT};
use crate::quota_events::tests::NatsServer;
use crate::state::test_state;
use cortexkit_bus_naming::federation::{
    hub_module_grant, module_deliver_prefix, spend_totals_bucket, BoxId, HubKind, HUB_API_PREFIX,
};
use futures_util::StreamExt;
use serde_json::{json, Value};

const FIRST: &str = "00000000000000000000000000000001";
const SECOND: &str = "00000000000000000000000000000002";
const NOW: i64 = 1_767_355_200_000;
const DOLLAR: u64 = 1_000_000_000;
/// A broker user who can write records but not read one back.
const CANNOT_READ: &str = "cannot-read";

fn state(id: &str) -> SharedState {
    let state = test_state();
    state.identify_budget_computer(Some(MachineId::parse(id).unwrap()));
    set_mode(&state, "keep_going");
    state.reconcile_budget_in_utc_for_test(NOW);
    state
}

fn set_mode(state: &SharedState, mode: &str) {
    state.0.desired.write().unwrap().config.spend_limits =
        serde_json::from_value(json!({"overall":{"day_usd":10},"when_unreachable":mode})).unwrap();
}

fn verdict(state: &SharedState, request: &str, dollars: u64, now: i64) -> Value {
    dispatch_with_clock(
        state,
        OP_VERDICT,
        json!({
            "request_id":request, "kind":"model", "est_cost_nanos":dollars * DOLLAR
        }),
        || now,
    )
    .unwrap()
}

fn status(state: &SharedState, now: i64) -> Value {
    dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap()
}

async fn nats(server: &NatsServer, user: &str) -> jetstream::Context {
    let inbox = BoxId::parse(user).map_or_else(
        |_| "_INBOX".to_owned(),
        |box_id| module_deliver_prefix(&box_id, "astrocyte").unwrap(),
    );
    let nats = timeout(Duration::from_secs(5), async {
        loop {
            let connection = async_nats::ConnectOptions::new()
                .user_and_password(user.to_owned(), "fixture".into())
                .custom_inbox_prefix(&inbox)
                .connect(&server.url)
                .await;
            if let Ok(client) = connection {
                break client;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("test NATS connection");
    jetstream::with_domain(nats, "hub")
}

fn server_config() -> String {
    let user = |id: &str| {
        let grant = hub_module_grant(&BoxId::parse(id).unwrap(), "astrocyte").unwrap();
        // This broker has a single account. It rewrites hub API subjects
        // before checking permissions, so grant the mapped destinations here.
        let kv_prefix = format!("{HUB_API_PREFIX}.$KV.");
        let publish: Vec<_> = grant
            .publish
            .into_iter()
            .map(|subject| {
                if let Some(key) = subject.strip_prefix(&kv_prefix) {
                    format!("$KV.{key}")
                } else {
                    subject.replacen(HUB_API_PREFIX, "$JS.API", 1)
                }
            })
            .collect();
        format!(
            "{{user: {id:?}, password: fixture, permissions: {{publish: {}, subscribe: {}}}}}",
            json!(publish),
            json!(grant.subscribe)
        )
    };
    format!("jetstream {{ domain: hub }}\nmappings {{ \"{HUB_API_PREFIX}.$KV.{SPEND_TOTALS_BUCKET}.>\": \"$KV.{SPEND_TOTALS_BUCKET}.>\" }}\nauthorization {{ users: [{{user: admin, password: fixture}}, {{user: {CANNOT_READ:?}, password: fixture, permissions: {{publish: {{deny: [\"{HUB_API_PREFIX}.DIRECT.GET.>\", \"$JS.API.DIRECT.GET.>\"]}}}}}}, {}, {}] }}",
        user(FIRST), user(SECOND))
}

async fn receive_watch(state: &SharedState, reader: &mut Reader, watch: &mut kv::Watch, now: i64) {
    for _ in 0..2 {
        let entry = timeout(IO_TIMEOUT, watch.next())
            .await
            .expect("watch delivery")
            .unwrap()
            .unwrap();
        reader.delivery(
            state,
            BucketItem::Put {
                key: entry.key,
                revision: entry.revision,
                value: entry.value,
            },
            now,
        );
    }
}

async fn provision_bucket(server: &NatsServer) -> kv::Store {
    let admin = nats(server, "admin").await;
    let spec = spend_totals_bucket(HubKind::SelfHosted).backing_stream;
    admin
        .create_stream(jetstream::stream::Config {
            name: spec.stream.name,
            subjects: spec.stream.subjects,
            max_messages_per_subject: 1,
            max_bytes: i64::try_from(spec.stream.max_bytes).unwrap(),
            max_message_size: spec.stream.max_message_size.unwrap(),
            allow_direct: spec.allow_direct,
            deny_delete: spec.deny_delete,
            ..Default::default()
        })
        .await
        .unwrap();
    admin.get_key_value(SPEND_TOTALS_BUCKET).await.unwrap()
}

#[tokio::test]
async fn budget_fleet_real_nats_counts_both_computers_and_observes_publish_spacing() {
    let Some(server) = NatsServer::start_with_config(&server_config()) else {
        return;
    };
    let all = provision_bucket(&server).await;
    let first = nats(&server, FIRST).await;
    let second = nats(&server, SECOND).await;
    let bucket_a = first.get_key_value(SPEND_TOTALS_BUCKET).await.unwrap();
    let bucket_b = second.get_key_value(SPEND_TOTALS_BUCKET).await.unwrap();
    let mut watch_a = bucket_a.watch_all().await.unwrap();
    let mut watch_b = bucket_b.watch_all().await.unwrap();

    let a = state(FIRST);
    let b = state(SECOND);
    for state in [&a, &b] {
        assert!(verdict(state, "seed", 4, NOW)["hold_id"].is_string());
        set_mode(state, "stop");
        assert_eq!(
            verdict(state, "before-sync", 1, NOW)["limit"]["reason"],
            "totals_unsynced"
        );
    }
    let mut writer_a = Publisher::default();
    let mut writer_b = Publisher::default();
    let mut reader_a = Reader::new(MachineId::parse(FIRST).unwrap());
    let mut reader_b = Reader::new(MachineId::parse(SECOND).unwrap());
    let base = Instant::now();
    writer_a
        .publish(
            &a,
            &bucket_a,
            async { Some("First".into()) },
            || NOW,
            || base,
        )
        .await
        .unwrap();
    writer_b
        .publish(&b, &bucket_b, async { None }, || NOW, || base)
        .await
        .unwrap();
    assert_eq!(
        verdict(&a, "published-only", 1, NOW)["limit"]["reason"],
        "totals_unsynced"
    );
    receive_watch(&a, &mut reader_a, &mut watch_a, NOW).await;
    receive_watch(&b, &mut reader_b, &mut watch_b, NOW).await;

    for state in [&a, &b] {
        let reply = verdict(state, "crossing", 3, NOW);
        assert_eq!(reply["decision"], "refuse");
        assert_eq!(
            reply["limit"]["spent_nanos"],
            8 * DOLLAR,
            "count the peer but not the own key"
        );
        assert!(reply["limit"].get("reason").is_none());
        assert!(verdict(state, "fits", 1, NOW)["hold_id"].is_string());
        assert_eq!(status(state, NOW)["synced_at_ms"], NOW);
    }
    let computers = status(&b, NOW)["computers"].clone();
    assert_eq!(computers[1]["name"], "First");
    assert!(computers[0].get("name").is_none());

    let first_revision = all.entry(FIRST).await.unwrap().unwrap().revision;
    let changed_revision = all.entry(SECOND).await.unwrap().unwrap().revision + 1;
    for (ms, revision) in [
        (500, first_revision),
        (999, first_revision),
        (1_000, changed_revision),
        (1_999, changed_revision),
    ] {
        writer_a
            .publish(
                &a,
                &bucket_a,
                async { Some("First".into()) },
                || NOW + ms,
                || base + Duration::from_millis(u64::try_from(ms).unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(
            all.entry(FIRST).await.unwrap().unwrap().revision,
            revision,
            "sample at {ms} ms"
        );
        if ms == 1_000 {
            assert!(verdict(&a, "fits-again", 1, NOW + ms)["hold_id"].is_string());
        }
    }
    for (seconds, revision) in [
        (2, changed_revision + 1),
        (3, changed_revision + 1),
        (57, changed_revision + 2),
    ] {
        writer_a
            .publish(
                &a,
                &bucket_a,
                async { Some("First".into()) },
                || NOW + i64::try_from(seconds).unwrap() * 1_000,
                || base + Duration::from_secs(seconds),
            )
            .await
            .unwrap();
        assert_eq!(all.entry(FIRST).await.unwrap().unwrap().revision, revision);
    }

    // Drop the second publisher and both watches. The first computer uses direct
    // reads instead, retaining the second record and its original write time.
    drop((writer_b, watch_a, watch_b, bucket_b));
    let stale_at = NOW + 5 * 60_000 + 1;
    writer_a
        .publish(
            &a,
            &bucket_a,
            async { Some("First".into()) },
            || stale_at,
            || base + Duration::from_secs(301),
        )
        .await
        .unwrap();
    reader_a.backstop(&a, &first, || stale_at).await;
    let stale = status(&a, stale_at);
    assert_eq!(stale["synced_at_ms"], stale_at);
    assert_eq!(stale["computers"][1]["stale"], true);
    assert_eq!(stale["computers"][1]["written_at_ms"], NOW);
    assert_eq!(
        stale["overall"]["day"]["by_computer"][SECOND]["held_nanos"],
        4 * DOLLAR
    );

    for bytes in [b"bad".as_slice(), b"worse", b"bad"] {
        all.put(SECOND, bytes.to_vec().into()).await.unwrap();
        reader_a.direct_pass(&a, &first, || stale_at).await.unwrap();
    }
    assert_eq!(reader_a.warned.len(), 2);
    assert_eq!(
        status(&a, stale_at)["overall"]["day"]["by_computer"][SECOND]["held_nanos"],
        4 * DOLLAR
    );
    // Both computers together have used the whole limit. The reason tells whether the
    // totals were known.
    let reason = |request| verdict(&a, request, 1, stale_at)["limit"]["reason"].clone();
    assert_eq!(reason("unreadable"), "totals_unsynced");
    all.delete(SECOND).await.unwrap();
    reader_a.direct_pass(&a, &first, || stale_at).await.unwrap();
    assert_eq!(
        reader_a.warned.len(),
        2,
        "a deleted key is not a bad record"
    );
    assert!(reason("deleted").is_null());
}

#[test]
fn budget_fleet_deleted_key_ends_an_unreadable_record() {
    let state = state(FIRST);
    set_mode(&state, "stop");
    state.note_fleet_totals_published(NOW, NOW, None);
    let mut reader = Reader::new(FIRST.parse().unwrap());
    let put = BucketItem::Put {
        key: SECOND.into(),
        revision: 1,
        value: b"bad".to_vec().into(),
    };
    reader.delivery(&state, put, NOW);
    let refused = verdict(&state, "unreadable", 1, NOW);
    assert_eq!(refused["limit"]["reason"], "totals_unsynced");
    let delete = BucketItem::Delete {
        key: SECOND.into(),
        revision: 2,
    };
    reader.delivery(&state, delete, NOW);
    assert!(verdict(&state, "deleted", 1, NOW)["hold_id"].is_string());
}

async fn publish_at(writer: &mut Publisher, state: &SharedState, bucket: &kv::Store, now: i64) {
    // Its own time, so that neither the spacing nor an idle publisher's minute
    // holds the record back.
    let time = Instant::now();
    writer.last_attempt = None;
    writer
        .publish(state, bucket, async { None }, || now, || time)
        .await
        .unwrap();
}

/// The first computer's clock ran half an hour ahead and is set right, after
/// which it spends its limit. The other one must count that at once, also when
/// Spending Tracker was started again in between.
#[tokio::test]
async fn budget_fleet_counts_what_a_computer_spends_after_its_clock_was_set_back() {
    let Some(server) = NatsServer::start_with_config(&server_config()) else {
        return;
    };
    let all = provision_bucket(&server).await;
    let first = nats(&server, FIRST).await;
    let bucket = first.get_key_value(SPEND_TOTALS_BUCKET).await.unwrap();
    let ahead = NOW + 30 * 60_000;
    let corrected = NOW + 60_000;
    for restarted in [false, true] {
        let a = state(FIRST);
        let b = state(SECOND);
        let mut reader = Reader::new(MachineId::parse(SECOND).unwrap());
        let mut deliver = |value: &[u8]| {
            let item = BucketItem::Put {
                key: FIRST.into(),
                revision: 1,
                value: value.to_vec().into(),
            };
            reader.delivery(&b, item, corrected);
            status(&b, corrected)["overall"]["day"]["by_computer"][FIRST]["held_nanos"].clone()
        };

        let mut writer = Publisher::default();
        publish_at(&mut writer, &a, &bucket, ahead).await;
        let before = all.get(FIRST).await.unwrap().unwrap();
        assert!(Record::decode(&before).unwrap().written_at_ms >= ahead);
        deliver(&before);

        if restarted {
            writer = Publisher::default();
        }
        assert!(verdict(&a, "spend-it-all", 10, corrected)["hold_id"].is_string());
        publish_at(&mut writer, &a, &bucket, corrected).await;
        let after = all.get(FIRST).await.unwrap().unwrap();
        assert_eq!(
            Record::decode(&after).unwrap().written_at_ms,
            Record::decode(&before).unwrap().written_at_ms + 1,
            "restarted: {restarted}"
        );
        assert_eq!(deliver(&after), json!(10 * DOLLAR));
        // The old record comes again and changes nothing.
        assert_eq!(deliver(&before), json!(10 * DOLLAR));
        let reply = verdict(&b, "over", 1, corrected);
        assert_eq!(reply["decision"], "refuse", "restarted: {restarted}");
        assert_eq!(reply["limit"]["spent_nanos"], 10 * DOLLAR);
    }
}

/// While a computer sleeps, its timers stand still and the clock goes on. Once awake
/// it writes its record at once instead of after the rest of the minute.
#[tokio::test]
async fn budget_fleet_publishes_at_once_after_the_computer_slept() {
    let Some(server) = NatsServer::start_with_config(&server_config()) else {
        return;
    };
    let all = provision_bucket(&server).await;
    let first = nats(&server, FIRST).await;
    let bucket = first.get_key_value(SPEND_TOTALS_BUCKET).await.unwrap();
    let state = state(FIRST);
    let mut writer = Publisher::default();
    let start = Instant::now();
    for (now, seconds, written) in [
        (NOW, 0, NOW),
        (NOW + 5_000, 5, NOW),
        (NOW + 3_600_000, 6, NOW + 3_600_000),
        (NOW + 3_605_000, 11, NOW + 3_600_000),
    ] {
        writer
            .publish(
                &state,
                &bucket,
                async { None },
                || now,
                || start + Duration::from_secs(seconds),
            )
            .await
            .unwrap();
        let record = all.get(FIRST).await.unwrap().unwrap();
        assert_eq!(Record::decode(&record).unwrap().written_at_ms, written);
    }
}

/// Without its own last record the publisher can't know which time is late
/// enough, so it writes nothing and looks again the next time.
#[tokio::test]
async fn budget_fleet_publishes_nothing_until_its_own_record_was_read() {
    let Some(server) = NatsServer::start_with_config(&server_config()) else {
        return;
    };
    let all = provision_bucket(&server).await;
    let blind = nats(&server, CANNOT_READ).await;
    let first = nats(&server, FIRST).await;
    let bucket = blind.get_key_value(SPEND_TOTALS_BUCKET).await.unwrap();
    let state = state(FIRST);
    let mut writer = Publisher::default();
    let time = Instant::now();
    assert_eq!(
        writer
            .publish(&state, &bucket, async { None }, || NOW, || time)
            .await,
        Err(())
    );
    assert!(all.get(FIRST).await.unwrap().is_none());

    let bucket = first.get_key_value(SPEND_TOTALS_BUCKET).await.unwrap();
    publish_at(&mut writer, &state, &bucket, NOW).await;
    let written = all.get(FIRST).await.unwrap().unwrap();
    assert_eq!(Record::decode(&written).unwrap().written_at_ms, NOW);
}

#[test]
fn budget_fleet_empty_replacement_hub_keeps_offline_computer() {
    let local = state(FIRST);
    let peer = state(SECOND);
    assert!(verdict(&peer, "peer-spend", 10, NOW)["hold_id"].is_string());
    let mut reader = Reader::new(FIRST.parse().unwrap());
    reader.delivery(
        &local,
        BucketItem::Put {
            key: SECOND.into(),
            revision: 1,
            value: peer.fleet_totals_record(NOW, None).unwrap().unwrap().into(),
        },
        NOW,
    );
    local.note_fleet_totals_published(NOW, NOW, None);
    assert_eq!(status(&local, NOW)["synced_at_ms"], NOW);

    local.reset_fleet_hub();
    let after = NOW + 1;
    // The replacement bucket was read successfully but delivered no records.
    local.note_fleet_totals_read(after);
    assert!(status(&local, after)["synced_at_ms"].is_null());
    let reply = verdict(&local, "crossing-empty-hub", 1, after);
    assert_eq!(reply["decision"], "refuse");
    assert_eq!(reply["limit"]["spent_nanos"], 10 * DOLLAR);
}

#[test]
fn budget_fleet_no_hub_serves_local_spend_and_only_stop_degrades_health() {
    let state = state(FIRST);
    // Isolate the fleet health rule from the unreconciled ingestion sources.
    state
        .with_conn(|conn| {
            conn.execute("DELETE FROM source_runtime", [])
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
        .unwrap();
    state.refresh_projection().unwrap();
    let health = || state.public_projection().health(NOW);
    assert!(verdict(&state, "local", 4, NOW)["hold_id"].is_string());
    assert_eq!(
        status(&state, NOW)["overall"]["day"]["by_computer"][FIRST]["held_nanos"],
        4 * DOLLAR
    );
    assert_eq!(health().status.as_str(), "ok");
    assert!(health().degraded_reason.is_none());

    set_mode(&state, "stop");
    assert_eq!(health().status.as_str(), "degraded");
    assert_eq!(
        health().degraded_reason.as_deref(),
        Some("spend_totals_unsynced")
    );
    assert_eq!(
        health().summary.as_deref(),
        Some("Paid work under a spending limit is stopped, because this computer can't reach your other computers. It goes on once it can.")
    );
    assert_eq!(
        verdict(&state, "no-hub", 1, NOW)["limit"]["reason"],
        "totals_unsynced"
    );
    assert_eq!(
        status(&state, NOW)["overall"]["day"]["held_nanos"],
        4 * DOLLAR
    );
}

#[tokio::test]
async fn budget_fleet_idle_publisher_reads_name_only_for_due_puts() {
    let Some(server) = NatsServer::start_with_config(&server_config()) else {
        return;
    };
    let bucket = provision_bucket(&server).await;
    let state = state(FIRST);
    let mut publisher = Publisher::default();
    let base = Instant::now();
    let reads = std::cell::Cell::new(0);
    let mut written_at = NOW;
    for (seconds, add_spend, expected_reads, put) in [
        (0, false, 1, true),
        (1, false, 1, false),
        (2, false, 1, false),
        (3, false, 1, false),
        (4, false, 1, false),
        (5, false, 1, false),
        (6, true, 1, true),
        (55, false, 1, false),
        (56, true, 2, true),
        (57, true, 2, true),
        (112, false, 3, true),
    ] {
        let now = NOW + i64::try_from(seconds).unwrap() * 1_000;
        if add_spend {
            assert!(verdict(&state, &format!("spend-{seconds}"), 1, now)["hold_id"].is_string());
        }
        publisher
            .publish(
                &state,
                &bucket,
                async {
                    reads.set(reads.get() + 1);
                    match reads.get() {
                        1 => Some("First".into()),
                        2 => None,
                        _ => Some("Renamed".into()),
                    }
                },
                || now,
                || base + Duration::from_secs(seconds),
            )
            .await
            .unwrap();
        assert_eq!(reads.get(), expected_reads, "name reads at {seconds}s");
        if put {
            written_at = now;
        }
        let entry = bucket.entry(FIRST).await.unwrap().unwrap();
        let record = Record::decode(&entry.value).unwrap();
        assert_eq!(
            record.written_at_ms, written_at,
            "stored record at {seconds}s"
        );
        assert_eq!(
            record.name.as_deref(),
            match expected_reads {
                1 => Some("First"),
                2 => None,
                _ => Some("Renamed"),
            }
        );
    }
}

#[tokio::test]
async fn budget_devices_off_preserves_known_allowance_computers() {
    use crate::fleet::tests::{Daemon, Reply};
    use astrocyte_core::{
        allowance::Setting,
        charge_basis::{VaultAllowance, VaultAnswer, VaultBasis},
        fact::ChargeBasis,
    };

    let state = state(FIRST);
    state.replace_vault_answers(
        [(
            "apikey:example".into(),
            VaultAnswer {
                decision: VaultBasis {
                    basis: ChargeBasis::MeteredApi,
                    source: None,
                },
                allowance: Some(VaultAllowance {
                    setting: Setting {
                        amount: "1".into(),
                        unit: "usd".into(),
                    },
                    first_seen_month: "2026-01".into(),
                    provider: Some("example".into()),
                }),
                retired: false,
            },
        )]
        .into(),
    );
    let known = || {
        state
            .0
            .budget
            .published
            .read()
            .unwrap()
            .fleet
            .known_computers
            .clone()
    };
    state
        .0
        .budget
        .published
        .write()
        .unwrap()
        .fleet
        .known_computers
        .insert(SECOND.into());
    for disabled in [true, false] {
        let daemon = Daemon::start(move |target, request| async move {
            assert_eq!(target, "callosum");
            assert_eq!(request["op"], "route.open");
            if disabled {
                Reply::Unavailable(json!({"state":"disabled", "expected_back":false}))
            } else {
                Reply::Refusal("unknown_module", "not installed")
            }
        });
        daemon.install(&state);
        let access = state.fleet_client().access(&state).unwrap();
        state.refresh_allowance_computers(&access).await;
        assert_eq!(known().contains(SECOND), disabled);
    }
}

#[tokio::test]
async fn budget_fleet_reads_callosum_name_and_omits_it_when_unavailable() {
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::{auth::authenticate_server, write_frame};
    use tokio::io::AsyncWriteExt;

    const CORPUS: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/identity-read-v1/"
    );
    let sums = std::fs::read(std::path::Path::new(CORPUS).join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        "50ee9e957861feb66c7c16d2ffd3e9da08e63261a923cfde0fc6b86384724b41"
    );
    for line in std::str::from_utf8(&sums).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(std::path::Path::new(CORPUS).join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
    }
    let cases: Value = serde_json::from_slice(
        &std::fs::read(std::path::Path::new(CORPUS).join("cases.json")).unwrap(),
    )
    .unwrap();
    let mut cases = cases["cases"].as_array().unwrap().clone().into_iter();
    let (listener, path, connection) = crate::test_support::fake_daemon("fleet-identity", 43, 44);
    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
    let (stop, mut stopped) = tokio::sync::oneshot::channel();
    let fake = tokio::spawn(async move {
        let mut refusals = 0;
        let (mut stream, _) = timeout(IO_TIMEOUT, listener.accept())
            .await
            .unwrap()
            .unwrap();
        authenticate_server(
            &mut stream,
            &connection.key,
            &connection.daemon_id,
            &connection.daemon_ver,
            IO_TIMEOUT,
        )
        .await
        .unwrap();
        loop {
            let request = tokio::select! {
                _ = &mut stopped => break,
                request = crate::test_support::read_peer_request(&mut stream) => request.unwrap(),
            };
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            let (kind, reply) = if body["op"] == "route.open" {
                (
                    FrameType::Response,
                    json!({"op":"route.open","route_channel":7,"route_epoch":1}),
                )
            } else if let Some(case) = cases.next() {
                assert_eq!(body, case["request"]);
                // Connected Devices sends the sample's reply as the body.
                (FrameType::Response, case["reply"].clone())
            } else {
                assert_eq!(body, json!({"method":"callosum.identity_read","params":{}}));
                refusals += 1;
                (
                    FrameType::Error,
                    json!({"code":"target_unavailable","message":"Connected Devices unavailable"}),
                )
            };
            let frame = Frame::build(
                kind,
                Flags::new(false, Priority::Passive, false),
                request.header.channel,
                request.header.epoch,
                request.header.corr,
                serde_json::to_vec(&reply).unwrap(),
            )
            .unwrap();
            write_frame(&mut stream, &frame).await.unwrap();
            stream.flush().await.unwrap();
        }
        assert!(cases.next().is_none());
        assert_eq!(refusals, 1);
    });
    let access = PeerAccess::Fixture(path.clone());
    let mut consumer = None;
    let state = state(FIRST);
    for expected in [Some("Studio Desk"), None, Some("Workshop Desk"), None] {
        // The production 250 ms budget includes the first connect and route
        // open, which a loaded test runner can exceed. This test checks which
        // answers name the computer, so it waits as long as the fixture's I/O.
        let name = account_name_within(&access, &mut consumer, IO_TIMEOUT).await;
        let bytes = state.fleet_totals_record(NOW, name).unwrap().unwrap();
        let record: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            record.get("name"),
            expected.map(|name| json!(name)).as_ref()
        );
    }
    stop.send(()).unwrap();
    timeout(IO_TIMEOUT, fake).await.unwrap().unwrap();
    std::fs::remove_file(path).unwrap();
}
